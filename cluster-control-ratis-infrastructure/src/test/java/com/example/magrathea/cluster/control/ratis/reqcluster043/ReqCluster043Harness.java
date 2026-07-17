package com.example.magrathea.cluster.control.ratis.reqcluster043;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferFaultPlan;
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
import com.example.magrathea.storageengine.cluster.application.ReplicaTransferPort;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import io.grpc.Status;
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
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/** Real fixed-cluster acceptance harness for bounded TLS-transparent directional stream loss. */
final class ReqCluster043Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final int LARGE_LENGTH = 1_048_593;
    static final int SMALL_LENGTH = 134;
    static final int FRAME = 65_536;
    static final String LARGE_SHA = "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e";
    static final String SMALL_SHA = "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    static final String TOPOLOGY = "topology-1";
    static final String POLICY = "policy-1";
    static final Path ROOT = Path.of("target/ep10/three-node");
    static final Path PKI = Path.of("target/ep10/pki");
    static final Path LARGE_FIXTURE = Path.of("target/ep10/fixtures/replica-fault-one-mib-plus-tail.bin");
    static final Path SMALL_FIXTURE = Path.of("s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin");
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final ReplicaTransferLimits TRANSFER_LIMITS = new ReplicaTransferLimits(
            1, 1, FRAME, 1_048_576, 1, LIMIT, LIMIT);

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 19801, "127.0.0.1", 19901, "rack-a"),
            new ClusterMember("B", B, "127.0.0.1", 19802, "127.0.0.1", 19902, "rack-b"),
            new ClusterMember("C", C, "127.0.0.1", 19803, "127.0.0.1", 19903, "rack-c")),
            TOPOLOGY, POLICY);
    private final Map<NodeIdentity, TestCertificateAuthority.Material> materials = new LinkedHashMap<>();
    private final Map<NodeIdentity, RatisTlsConfig> ratisTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, ReplicaTlsConfig> replicaTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, FileLocalArtifactStore> files = new LinkedHashMap<>();
    private final Map<NodeIdentity, ObservedStore> stores = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaServer> servers = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaClient> clients = new LinkedHashMap<>();
    private final Map<NodeIdentity, DirectionalTcpProxy> proxies = new LinkedHashMap<>();
    private final Map<NodeIdentity, DirectionalTcpProxy.Binding> bindings = new ConcurrentHashMap<>();
    private final Map<NodeIdentity, CompletableFuture<Void>> prefixWatchers = new ConcurrentHashMap<>();
    private final Counters counters = new Counters();

    private FixedThreeNodeRatisCluster ratis;
    private ObservedControl control;
    private ThreadPoolExecutor watcherExecutor;
    private byte[] fixture;
    private int length;
    private String sha;
    private String operation;
    private String artifact;
    private String bucket;
    private String key;
    private Set<NodeIdentity> selectedLosses = Set.of();
    private long prepareDeadlineNanos;
    private CompletableFuture<ClusterWriteCoordinator.PreparedPublication> prepareFuture;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ObjectReferenceGeneration published;
    private ObjectReferenceGeneration readback;
    private Throwable publicationFailure;
    private boolean downstreamSelected;
    private boolean preflightComplete;
    private boolean experimentClosed;
    private Map<NodeIdentity, DirectionalTcpProxy.Snapshot> terminalProxySnapshots = Map.of();

    void reset() throws Exception {
        close();
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        counters.clear();
        materials.clear();
        ratisTls.clear();
        replicaTls.clear();
        files.clear();
        stores.clear();
        servers.clear();
        clients.clear();
        proxies.clear();
        bindings.clear();
        prefixWatchers.clear();
        watcherExecutor = new ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(2),
                Thread.ofPlatform().name("req043-prefix-probe-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        watcherExecutor.prestartAllCoreThreads();
        fixture = generatedFixture();
        Path largeFixture = resolve(LARGE_FIXTURE);
        Files.createDirectories(largeFixture.getParent());
        Files.write(largeFixture, fixture);
        operation = null;
        artifact = null;
        bucket = "ep10-directional-proxy";
        key = null;
        length = LARGE_LENGTH;
        sha = LARGE_SHA;
        selectedLosses = Set.of();
        prepareDeadlineNanos = 0;
        prepareFuture = null;
        prepared = null;
        published = null;
        readback = null;
        publicationFailure = null;
        downstreamSelected = false;
        preflightComplete = false;
        experimentClosed = false;
        terminalProxySnapshots = Map.of();
        startRealCluster();
    }

    void assertValidationMode(String mode, String requirement) {
        require(mode.equals("fixed A/B/C real Ratis, real filesystem, real grpc-java UUID-bound mTLS through test-only TLS-transparent replica-data TCP proxies, finite payload-free counters, and committed-state inspection as an acceptance harness only"),
                "validation mode differs");
        require(requirement.equals("REQ-CLUSTER-043"), "requirement selection differs");
    }

    void assertFixedConfiguration(String source) throws Exception {
        require(source.equals("Fixed node configuration"), "fixed configuration source differs");
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "real three-voter Ratis is not active");
        require(servers.keySet().equals(Set.of(A, B, C)), "real replica-data servers are not active");
        require(await(control.membership()).equals(membership), "committed membership differs");
        for (NodeIdentity node : List.of(A, B, C)) {
            require(Files.readString(identityRoot(node).resolve("node.uuid"), StandardCharsets.US_ASCII)
                    .trim().equals(node.toString()), "stable UUID file differs");
        }
    }

    void assertProxyRoutes(String bListen, String bTarget, String cListen, String cTarget) {
        require(bListen.equals("127.0.0.1:29902") && bTarget.equals("127.0.0.1:19902")
                        && cListen.equals("127.0.0.1:29903") && cTarget.equals("127.0.0.1:19903")
                        && proxies.get(B).port() == 29902 && proxies.get(C).port() == 29903,
                "proxy route declaration differs");
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "a proxy altered a direct Ratis path");
    }

    void assertOpaqueProxyContract() {
        Set<String> forbidden = Set.of("SSLSocket", "SSLContext", "ManagedChannel", "protobuf", "grpc");
        for (var field : DirectionalTcpProxy.class.getDeclaredFields()) {
            String type = field.getType().getName();
            require(forbidden.stream().noneMatch(type::contains), "proxy owns a parsed transport dependency");
        }
        require(DirectionalTcpProxy.BUFFER_BYTES <= FRAME, "proxy chunk buffer exceeds 65536 bytes");
    }

    void assertDirectionNames(String aToB, String bToA, String aToC, String cToA) {
        require(aToB.equals("A-to-B") && bToA.equals("B-to-A")
                        && aToC.equals("A-to-C") && cToA.equals("C-to-A"),
                "stable direction names differ");
    }

    void assertEndToEndTlsRoots(String a, String b, String c) {
        require(a.equals("target/ep10/pki/nodes/A") && b.equals("target/ep10/pki/nodes/B")
                        && c.equals("target/ep10/pki/nodes/C"), "mTLS root declaration differs");
        require(materials.size() == 3 && proxies.values().stream().allMatch(proxy ->
                        Arrays.stream(proxy.getClass().getDeclaredFields()).noneMatch(field -> {
                            String name = field.getName().toLowerCase();
                            return name.contains("certificate") || name.contains("privatekey")
                                    || name.contains("trust") || name.contains("identity");
                        })), "a proxy owns TLS identity material");
    }

    void assertFiniteBounds(int seconds, int maximumFrame) {
        require(seconds == 5 && maximumFrame == FRAME
                        && TRANSFER_LIMITS.maximumRpcDeadline().equals(LIMIT)
                        && DirectionalTcpProxy.MAX_ACTIVE_CONNECTIONS == 2
                        && DirectionalTcpProxy.MAX_PUMP_THREADS == 4,
                "finite proxy or transfer bound differs");
    }

    void assertPolicy(String topology, String policy, int n, int w) {
        require(topology.equals(TOPOLOGY) && policy.equals(POLICY) && n == 3 && w == 2,
                "fixed policy differs");
    }

    void assertLargeFixture(String path, int expectedLength, String expectedSha) throws Exception {
        require(path.equals(LARGE_FIXTURE.toString()) && expectedLength == LARGE_LENGTH
                        && expectedSha.equals(LARGE_SHA), "large fixture declaration differs");
        require(Files.size(resolve(LARGE_FIXTURE)) == LARGE_LENGTH
                        && sha256(Files.readAllBytes(resolve(LARGE_FIXTURE))).equals(LARGE_SHA),
                "large fixture bytes differ");
    }

    void assertSmallFixture(String path, int expectedLength, String expectedSha) throws Exception {
        require(path.equals(SMALL_FIXTURE.toString()) && expectedLength == SMALL_LENGTH
                        && expectedSha.equals(SMALL_SHA), "small fixture declaration differs");
        require(Files.size(resolve(SMALL_FIXTURE)) == SMALL_LENGTH
                        && sha256(Files.readAllBytes(resolve(SMALL_FIXTURE))).equals(SMALL_SHA),
                "small fixture bytes differ");
    }

    void assertCountersStartAtZero() {
        require(counters.allZero(), "harness counters did not begin at zero");
        for (DirectionalTcpProxy proxy : proxies.values()) {
            DirectionalTcpProxy.Snapshot snapshot = proxy.snapshot();
            require(snapshot.acceptedConnections() == 0 && snapshot.closedConnections() == 0
                            && snapshot.activatedDirections() == 0 && snapshot.releasedDirections() == 0
                            && snapshot.directions().values().stream().allMatch(value ->
                            value.forwardedBytes() == 0 && value.forwardedChunks() == 0
                                    && value.discardedBytes() == 0 && value.discardedChunks() == 0),
                    "proxy counters did not begin at zero");
        }
    }

    void configureDefault(String operation, String artifact) {
        configureLarge(operation, artifact);
        selectedLosses = Set.of();
    }

    void configureUpstream(String operation, String artifact, String proxyName,
                           String direction, int attempt) {
        configureLarge(operation, artifact);
        require(proxyName.equals("A-B") && direction.equals("A-to-B") && attempt == 1,
                "upstream B selection differs");
        selectedLosses = Set.of(B);
    }

    void configureBothUpstream(String operation, String artifact, int attempt) {
        configureLarge(operation, artifact);
        require(attempt == 1, "upstream attempt differs");
        selectedLosses = Set.of(B, C);
    }

    void assertPrefixPath(NodeIdentity node, String path) {
        require(path.equals(temporaryPayload(node, operation).toString()),
                "prefix probe path is not bound to the exact operation target");
    }

    void runDefaultTransfer() throws Exception {
        seedLocal();
        prepared = await(coordinator().prepare(bucket, key, preparedArtifact()));
        publishCurrent();
        readBack();
    }

    void assertDefaultOpaqueForwarding() throws Exception {
        assertExactArtifacts(Set.of(A, B, C));
        for (DirectionalTcpProxy proxy : proxies.values()) {
            DirectionalTcpProxy.Snapshot snapshot = proxy.snapshot();
            require(snapshot.directions().values().stream().allMatch(value ->
                            value.forwardedBytes() > 0 && value.forwardedChunks() > 0
                                    && value.discardedBytes() == 0 && value.discardedChunks() == 0),
                    "default proxy did not forward opaque bytes in both directions");
        }
    }

    void assertDefaultMtls() {
        require(acknowledgementNodes().equals(Set.of(A, B, C))
                        && proxies.values().stream().allMatch(proxy ->
                        proxy.snapshot().acceptedConnections() == 1),
                "end-to-end authenticated default transfer differs");
        assertOpaqueProxyContract();
    }

    void assertDefaultCountersAndClose() {
        require(counters.remoteAttempts.get() == 2 && counters.transferSuccesses.get() == 2
                        && counters.transferFailures.get() == 0 && counters.activated.get() == 0
                        && counters.proposed.get() == 1 && counters.submitted.get() == 1
                        && counters.committed.get() == 1,
                "ordinary proxy/coordinator counters differ");
        closeExperiment();
        assertTerminalResources();
    }

    void startUpstreamTransfer() throws Exception {
        seedLocal();
        for (NodeIdentity node : selectedLosses) {
            proxies.get(node).pace(DirectionalTcpProxy.Direction.A_TO_TARGET);
            prefixWatchers.put(node, CompletableFuture.runAsync(() -> watchPrefixAndActivate(node), watcherExecutor));
        }
        prepareDeadlineNanos = System.nanoTime() + LIMIT.toNanos();
        prepareFuture = coordinator().prepare(bucket, key, preparedArtifact()).toFuture();
    }

    void awaitPrefixAndActivation(NodeIdentity node) throws Exception {
        CompletableFuture<Void> watcher = prefixWatchers.get(node);
        require(watcher != null, "prefix watcher is absent");
        watcher.get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
        require(counters.prefixObserved.get() >= 1 && bindings.containsKey(node),
                "exact prefix did not activate its bound direction");
    }

    void awaitBothPrefixes() throws Exception {
        awaitPrefixAndActivation(B);
        awaitPrefixAndActivation(C);
        require(counters.prefixObserved.get() == 2, "both exact prefixes were not observed");
    }

    void assertUpstreamDirectionsActivated(Set<NodeIdentity> expected) throws Exception {
        require(bindings.keySet().equals(expected), "activated upstream target set differs");
        for (NodeIdentity node : expected) {
            DirectionalTcpProxy.Binding binding = bindings.get(node);
            require(binding.direction() == DirectionalTcpProxy.Direction.A_TO_TARGET
                            && proxies.get(node).mode(binding.connectionId(), binding.direction())
                            == DirectionalTcpProxy.Mode.DISCARD,
                    "selected upstream direction is not discarding");
        }
        finishPreparedAndCloseLostConnections();
        require(expected.stream().allMatch(node -> proxies.get(node).snapshot().directions()
                        .get(DirectionalTcpProxy.Direction.A_TO_TARGET).discardedBytes() > 0),
                "selected upstream direction discarded no opaque stream bytes");
    }

    void assertNoEarlierOrRetargetedDiscard(Set<NodeIdentity> expected) {
        for (NodeIdentity node : List.of(B, C)) {
            DirectionalTcpProxy.Snapshot snapshot = proxies.get(node).snapshot();
            DirectionalTcpProxy.DirectionCounts upstream = snapshot.directions()
                    .get(DirectionalTcpProxy.Direction.A_TO_TARGET);
            DirectionalTcpProxy.DirectionCounts downstream = snapshot.directions()
                    .get(DirectionalTcpProxy.Direction.TARGET_TO_A);
            if (expected.contains(node)) {
                require(upstream.forwardedBytes() > 0 && upstream.discardedBytes() > 0,
                        "loss fired before the exact staged prefix");
            } else {
                require(upstream.discardedBytes() == 0 && downstream.discardedBytes() == 0,
                        "loss retargeted an unselected proxy or direction");
            }
            require(downstream.discardedBytes() == 0, "opposite stream direction was discarded");
        }
    }

    void assertLostRemotesClean(Set<NodeIdentity> nodes) throws Exception {
        for (NodeIdentity node : nodes) {
            awaitTemporaryRemoved(node);
            require(!files.get(node).publishedExists(artifact)
                            && stores.get(node).durableResults.get() == 0,
                    "lost remote published or acknowledged durability");
        }
    }

    void assertExactArtifacts(Set<NodeIdentity> nodes) throws Exception {
        for (NodeIdentity node : nodes) assertExact(node);
    }

    void assertAcknowledgements(Set<NodeIdentity> expected) {
        require(prepared != null && acknowledgementNodes().equals(expected),
                "accepted exact acknowledgement set differs");
    }

    void publishCurrent() throws Exception {
        publicationFailure = null;
        try {
            published = await(coordinator().publish(prepared));
        } catch (ExecutionException failure) {
            publicationFailure = root(failure);
            if (publicationFailure instanceof ControlPlaneException controlFailure
                    && controlFailure.code() == ControlPlaneException.Code.INSUFFICIENT_DURABLE_ACKNOWLEDGEMENTS) {
                counters.belowW2.incrementAndGet();
            }
        }
    }

    void assertCommitted(Set<NodeIdentity> nodes) throws Exception {
        readBack();
        require(publicationFailure == null && published != null && readback != null
                        && published.equals(readback) && published.generation() == 1
                        && new LinkedHashSet<>(published.replicas()).equals(nodes),
                "one exact Ratis generation was not committed and read back");
    }

    void assertBelowW2BeforeProposal() throws Exception {
        publishCurrent();
        require(publicationFailure instanceof ControlPlaneException failure
                        && failure.code() == ControlPlaneException.Code.INSUFFICIENT_DURABLE_ACKNOWLEDGEMENTS
                        && counters.proposed.get() == 0 && counters.submitted.get() == 0
                        && counters.committed.get() == 0,
                "below-W2 preparation did not refuse before proposal");
    }

    void assertUpstreamCounters(int prefixes, int directions, int failedAttempts,
                                int acceptedAcks, int belowW, int proposals,
                                int submissions, int commits) {
        require(counters.prefixObserved.get() == prefixes
                        && counters.activated.get() == directions
                        && counters.transferFailures.get() == failedAttempts
                        && acknowledgementNodes().size() == acceptedAcks
                        && counters.belowW2.get() == belowW
                        && counters.proposed.get() == proposals
                        && counters.submitted.get() == submissions
                        && counters.committed.get() == commits,
                "upstream loss counters differ");
    }

    void assertNoAuthorityFromLoss(NodeIdentity node) {
        require(!acknowledgementNodes().contains(node)
                        && (published == null || !published.replicas().contains(node)),
                "proxy or prefix evidence manufactured authority");
    }

    void assertNoFallbackOrSuccess() {
        require(prepared != null && prepared.proposal().plannedNodes().equals(Set.of(A, B, C))
                        && publicationFailure != null && published == null,
                "fallback, degraded target, retry, or success signal was introduced");
    }

    void assertNoGeneration() throws Exception {
        require(published == null && counters.proposed.get() == 0 && counters.submitted.get() == 0,
                "an authoritative generation unexpectedly exists");
        try {
            await(control.objectReference(bucket, key));
            throw new AssertionError("committed-state query found an unexpected generation");
        } catch (ExecutionException failure) {
            Throwable cause = root(failure);
            require(cause instanceof ControlPlaneException controlFailure
                            && controlFailure.code() == ControlPlaneException.Code.NOT_FOUND,
                    "committed-state query failed for an unexpected reason");
        }
    }

    void configureDownstream(String operation, String artifact, int bytes) throws Exception {
        require(bytes == SMALL_LENGTH, "downstream fixture length differs");
        configureSmall(operation, artifact);
        stopReplicaServer(C);
        require(ratis.runningVoters().equals(Set.of(A, B, C)) && !servers.containsKey(C),
                "C data server or Ratis voter availability differs");
    }

    void performMissingPreflight(String missingArtifact, String proxyName) throws Exception {
        require(missingArtifact.equals("whole-proxy-preflight-043-missing")
                        && proxyName.equals("A-B"), "preflight selection differs");
        AtomicBoolean aborted = new AtomicBoolean();
        LocalArtifactPort.RepairSink sink = new LocalArtifactPort.RepairSink() {
            @Override public void accept(long offset, ByteBuffer bytes) {
                throw new AssertionError("missing-artifact preflight unexpectedly returned bytes");
            }
            @Override public TransferResult verify() { throw new AssertionError("missing preflight verified"); }
            @Override public TransferResult publishVerified() { throw new AssertionError("missing preflight published"); }
            @Override public void abort() { aborted.set(true); }
            @Override public void close() { aborted.set(true); }
        };
        TransferRequest request = new TransferRequest("preflight-043", missingArtifact, B,
                0, new byte[32], TOPOLOGY, POLICY, LIMIT);
        try {
            clients.get(B).read(request, sink).toCompletableFuture()
                    .get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
            throw new AssertionError("missing-artifact preflight unexpectedly succeeded");
        } catch (ExecutionException failure) {
            require(Status.fromThrowable(failure).getCode() == Status.Code.NOT_FOUND && aborted.get(),
                    "bounded missing-artifact preflight did not return ordinary NOT_FOUND");
        }
        proxies.get(B).awaitAccepted(1);
        require(proxies.get(B).snapshot().activeConnections() == 1,
                "preflight did not retain one established proxy connection");
        preflightComplete = true;
        counters.preflights.incrementAndGet();
    }

    void selectDownstream(String proxyName, String direction, int attempt) {
        require(preflightComplete && proxyName.equals("A-B") && direction.equals("B-to-A")
                        && attempt == 1, "downstream binding differs");
        long connectionId = proxies.get(B).onlyLiveConnectionId();
        bindings.put(B, new DirectionalTcpProxy.Binding(operation, attempt, connectionId,
                DirectionalTcpProxy.Direction.TARGET_TO_A));
        downstreamSelected = true;
    }

    void runDownstreamAttemptOne() throws Exception {
        require(downstreamSelected, "downstream binding is absent");
        seedLocal();
        DirectionalTcpProxy.Binding binding = bindings.get(B);
        require(proxies.get(B).activate(binding), "first downstream activation did not transition");
        counters.activated.incrementAndGet();
        long deadline = System.nanoTime() + LIMIT.toNanos();
        prepareFuture = coordinator().prepare(bucket, key, preparedArtifact()).toFuture();
        awaitPublished(B);
        while (System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(1);
        }
        DirectionalTcpProxy proxy = proxies.get(B);
        proxy.closeConnection(binding.connectionId());
        proxy.awaitConnectionClosed(binding.connectionId());
        DirectionalTcpProxy.Snapshot closedAttempt = proxy.snapshot();
        require(closedAttempt.activatedDirections() == 1
                        && closedAttempt.releasedDirections() == 1
                        && closedAttempt.activeDirections() == 0,
                "attempt-1 connection close did not release its selected direction exactly once");
        counters.released.incrementAndGet();
        prepared = prepareFuture.get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
        require(closedAttempt.acceptedConnections() == 1,
                "stage did not use the same preflight grpc channel and TCP connection");
    }

    void assertBPublishedSmall() throws Exception {
        assertExact(B);
        require(stores.get(B).durableResults.get() == 1 && stores.get(B).deduplicatedResults.get() == 0,
                "B did not durably publish exactly once before its response");
    }

    void assertDownstreamResponseLost() {
        DirectionalTcpProxy.DirectionCounts counts = proxies.get(B).snapshot().directions()
                .get(DirectionalTcpProxy.Direction.TARGET_TO_A);
        require(counts.discardedBytes() > 0 && counts.discardedChunks() > 0
                        && !acknowledgementNodes().contains(B),
                "downstream response was not discarded before A accepted it");
    }

    void assertBNonAuthoritative() {
        require(files.get(B).publishedExists(artifact) && !acknowledgementNodes().contains(B)
                        && published == null, "B filesystem state was treated as publication authority");
    }

    void assertOnlyLocalBelowW2() throws Exception {
        assertAcknowledgements(Set.of(A));
        assertBelowW2BeforeProposal();
    }

    void assertControlQuorumNoReference() throws Exception {
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "healthy control quorum differs");
        assertNoGeneration();
    }

    void establishCompletedDownstreamAttemptOne(String operation, String artifact) throws Exception {
        configureDownstream(operation, artifact, SMALL_LENGTH);
        performMissingPreflight("whole-proxy-preflight-043-missing", "A-B");
        selectDownstream("A-B", "B-to-A", 1);
        runDownstreamAttemptOne();
        assertBPublishedSmall();
        assertDownstreamResponseLost();
        assertOnlyLocalBelowW2();
    }

    void closeAttemptOneConnection() throws Exception {
        DirectionalTcpProxy proxy = proxies.get(B);
        DirectionalTcpProxy.Binding binding = bindings.get(B);
        proxy.closeConnection(binding.connectionId());
        proxy.awaitConnectionClosed(binding.connectionId());
        DirectionalTcpProxy.Snapshot closedAttempt = proxy.snapshot();
        require(closedAttempt.activeConnections() == 0
                        && closedAttempt.activeDirections() == 0
                        && closedAttempt.releasedDirections() == 1
                        && counters.released.get() == 1,
                "closed attempt-1 binding was not released exactly once before retry");
    }

    void releaseAndRetry() throws Exception {
        DirectionalTcpProxy proxy = proxies.get(B);
        DirectionalTcpProxy.Binding attemptOneBinding = bindings.get(B);
        DirectionalTcpProxy.Snapshot beforeRetry = proxy.snapshot();
        require(beforeRetry.activeDirections() == 0
                        && beforeRetry.releasedDirections() == 1
                        && counters.released.get() == 1,
                "retry began before the closed attempt-1 binding's single release");
        DirectionalTcpProxy.DirectionCounts upstreamBefore = beforeRetry.directions()
                .get(DirectionalTcpProxy.Direction.A_TO_TARGET);
        DirectionalTcpProxy.DirectionCounts downstreamBefore = beforeRetry.directions()
                .get(DirectionalTcpProxy.Direction.TARGET_TO_A);

        counters.retries.incrementAndGet();
        prepared = await(coordinator().prepare(bucket, key, preparedArtifact()));

        proxy.awaitAccepted(2);
        long retryConnectionId = proxy.onlyLiveConnectionId();
        DirectionalTcpProxy.Snapshot afterRetry = proxy.snapshot();
        DirectionalTcpProxy.DirectionCounts upstreamAfter = afterRetry.directions()
                .get(DirectionalTcpProxy.Direction.A_TO_TARGET);
        DirectionalTcpProxy.DirectionCounts downstreamAfter = afterRetry.directions()
                .get(DirectionalTcpProxy.Direction.TARGET_TO_A);
        require(retryConnectionId != attemptOneBinding.connectionId()
                        && afterRetry.activeDirections() == 0
                        && afterRetry.releasedDirections() == 1
                        && proxy.mode(retryConnectionId, DirectionalTcpProxy.Direction.A_TO_TARGET)
                        == DirectionalTcpProxy.Mode.FORWARD
                        && proxy.mode(retryConnectionId, DirectionalTcpProxy.Direction.TARGET_TO_A)
                        == DirectionalTcpProxy.Mode.FORWARD,
                "fresh retry connection did not retain default bidirectional forwarding");
        require(upstreamAfter.forwardedBytes() > upstreamBefore.forwardedBytes()
                        && downstreamAfter.forwardedBytes() > downstreamBefore.forwardedBytes()
                        && upstreamAfter.discardedBytes() == upstreamBefore.discardedBytes()
                        && downstreamAfter.discardedBytes() == downstreamBefore.discardedBytes(),
                "fresh retry connection did not forward both directions without further discard");
        assertAcknowledgements(Set.of(A, B));
    }

    void assertRetryReusedLocal() throws Exception {
        assertExact(A);
        require(files.get(A).publishedOpenCount(artifact) > 0,
                "retry did not reuse the exact local artifact");
    }

    void assertRetryDeduplicatedB() throws Exception {
        assertExact(B);
        require(stores.get(B).durableResults.get() == 2
                        && stores.get(B).deduplicatedResults.get() == 1,
                "B did not return one deduplicated durable retry result");
    }

    void assertNoLateAttemptOneAcknowledgement() {
        require(acknowledgementNodes().equals(Set.of(A, B))
                        && counters.transferSuccesses.get() == 1
                        && proxies.get(B).snapshot().acceptedConnections() == 2,
                "an old lost response reappeared or retry did not use one fresh connection");
    }

    void publishRetry() throws Exception {
        publishCurrent();
        assertCommitted(Set.of(A, B));
    }

    void assertRetryFilesystem() throws Exception {
        assertExact(A);
        assertExact(B);
        require(!files.get(C).publishedExists(artifact)
                        && stores.get(B).nonDeduplicatedResults.get() == 1
                        && published.generation() == 1,
                "retry created duplicate artifact publication or generation");
    }

    void prepareControlContract(String proxyName, String direction) throws Exception {
        require(proxyName.equals("A-B") && direction.equals("B-to-A"),
                "control-contract proxy differs");
        configureSmall("put-proxy-control-043", "whole-proxy-control-043");
        performMissingPreflight("whole-proxy-preflight-043-missing", "A-B");
        selectDownstream("A-B", "B-to-A", 1);
    }

    void assertPumpBounds(int maximumBytes) {
        require(maximumBytes == FRAME && DirectionalTcpProxy.BUFFER_BYTES <= maximumBytes,
                "pump buffer bound differs");
        DirectionalTcpProxy.Snapshot snapshot = proxies.get(B).snapshot();
        require(snapshot.maximumRetainedChunksPerPump() == 1
                        && snapshot.maximumRetainedChunkBytes() <= maximumBytes
                        && snapshot.executorThreads() == DirectionalTcpProxy.MAX_PUMP_THREADS
                        && snapshot.queuedTasks() == 0,
                "pump ownership or executor bound differs");
    }

    void exerciseIdempotentControls() throws Exception {
        DirectionalTcpProxy proxy = proxies.get(B);
        DirectionalTcpProxy.Binding binding = bindings.get(B);
        require(proxy.activate(binding), "first activation did not transition");
        counters.activated.incrementAndGet();
        require(!proxy.activate(binding), "repeated activation was not idempotent");
        DirectionalTcpProxy.Binding conflict = new DirectionalTcpProxy.Binding(
                operation + "-conflict", 1, binding.connectionId(), binding.direction());
        expectIllegal(() -> proxy.activate(conflict));
        CompletableFuture<Boolean> repeatOne = CompletableFuture.supplyAsync(
                () -> proxy.activate(binding), watcherExecutor);
        CompletableFuture<Boolean> repeatTwo = CompletableFuture.supplyAsync(
                () -> proxy.activate(binding), watcherExecutor);
        require(!repeatOne.get(LIMIT.toMillis(), TimeUnit.MILLISECONDS)
                        && !repeatTwo.get(LIMIT.toMillis(), TimeUnit.MILLISECONDS),
                "concurrent repeated activation changed state");
        require(proxy.release(binding), "first release did not transition");
        counters.released.incrementAndGet();
        require(!proxy.release(binding) && !proxy.activate(binding),
                "repeated released binding changed state");
        require(proxy.snapshot().activatedDirections() == 1
                        && proxy.snapshot().releasedDirections() == 1,
                "idempotent controls incremented counters more than once");
    }

    void assertConflictsFailClosed() {
        DirectionalTcpProxy proxy = proxies.get(B);
        DirectionalTcpProxy.Binding binding = bindings.get(B);
        expectIllegal(() -> proxy.activate(new DirectionalTcpProxy.Binding(operation, 2,
                binding.connectionId(), binding.direction())));
        expectIllegal(() -> proxy.activate(new DirectionalTcpProxy.Binding(operation, 1,
                binding.connectionId() + 10_000, binding.direction())));
        require(proxy.snapshot().activatedDirections() == 1,
                "conflicting control retargeted a stream");
    }

    void assertChunkCountersAreNotPackets() {
        DirectionalTcpProxy.Snapshot snapshot = proxies.get(B).snapshot();
        require(snapshot.maximumRetainedChunksPerPump() == 1
                        && snapshot.maximumRetainedChunkBytes() == DirectionalTcpProxy.BUFFER_BYTES,
                "opaque stream chunk ownership differs");
    }

    void assertPayloadFreeEvidence() {
        for (Class<?> type : List.of(DirectionalTcpProxy.Snapshot.class,
                DirectionalTcpProxy.DirectionCounts.class, Counters.class)) {
            require(Arrays.stream(type.getDeclaredFields()).noneMatch(field ->
                            field.getType().equals(byte[].class) || field.getType().equals(ByteBuffer.class)
                                    || field.getType().equals(Path.class) || field.getType().equals(Throwable.class)),
                    "counter or evidence type can retain payload or free-form failure data");
        }
    }

    void closeExperiment() {
        closeTransport();
        experimentClosed = true;
    }

    void assertTerminalResources() {
        require(experimentClosed && terminalProxySnapshots.size() == 2,
                "experiment was not closed");
        for (DirectionalTcpProxy.Snapshot snapshot : terminalProxySnapshots.values()) {
            require(snapshot.activeDirections() == 0 && snapshot.retainedChunks() == 0
                            && snapshot.openSockets() == 0 && snapshot.activeConnections() == 0
                            && snapshot.executorThreads() == 0 && snapshot.queuedTasks() == 0,
                    "proxy retained a bounded resource after teardown");
        }
        require(watcherExecutor == null || watcherExecutor.isTerminated(),
                "prefix-probe executor remained active");
    }

    void assertPriorSlices() throws Exception {
        Class<?> frameAdapter = Class.forName("com.example.magrathea.cluster.data.grpc.ReplicaFrameFaultAdapter");
        require((int) frameAdapter.getField("MAX_FRAME_BYTES").get(null) == FRAME,
                "REQ-CLUSTER-040 boundary changed");
        require(ratis.runningVoters().equals(Set.of(A, B, C)) && servers.size() == 3,
                "REQ-CLUSTER-041 lifecycle changed");
        TransferRequest probe = new TransferRequest("compatibility", "compatibility", B,
                0, new byte[32], TOPOLOGY, POLICY, LIMIT);
        require(ReplicaTransferFaultPlan.none().deliveredOffset(probe, 0, 0) == 0
                        && ReplicaTransferFaultPlan.none().deliveryCount(probe, 0, 0) == 1,
                "REQ-CLUSTER-042 default delivery changed");
    }

    void assertProxyUnused() {
        require(proxies.values().stream().allMatch(proxy -> proxy.snapshot().acceptedConnections() == 0),
                "unused proxy unexpectedly accepted a stream");
    }

    void assertTestOnlyBoundary() {
        require(Files.notExists(Path.of("cluster-control-ratis-infrastructure/src/main/java/com/example/magrathea/cluster/control/ratis/reqcluster043"))
                        && DirectionalTcpProxy.class.getPackageName().endsWith("reqcluster043"),
                "test-only proxy escaped into production startup or API sources");
    }

    void assertReq043Boundary() {
        assertOpaqueProxyContract();
        require(Arrays.stream(DirectionalTcpProxy.class.getDeclaredMethods()).noneMatch(method -> {
            String name = method.getName().toLowerCase();
            return name.contains("packet") || name.contains("tls") || name.contains("grpc")
                    || name.contains("protobuf") || name.contains("ratis")
                    || name.contains("acknowledgement") || name.contains("quorum");
        }), "proxy API claims authority or parsed network semantics");
    }

    void assertBroadBoundary(int broad, String status, int cluster, int ep, String clusterStatus) {
        require(broad == 18 && status.equals("not implemented") && cluster == 17
                        && ep == 10 && clusterStatus.equals("partial"),
                "broad partition or EP-10 status boundary differs");
    }

    private void configureLarge(String operation, String artifact) {
        this.operation = operation;
        this.artifact = artifact;
        this.fixture = generatedFixture();
        this.length = LARGE_LENGTH;
        this.sha = LARGE_SHA;
        this.key = "whole-object/" + artifact + ".bin";
    }

    private void configureSmall(String operation, String artifact) throws Exception {
        this.operation = operation;
        this.artifact = artifact;
        this.fixture = Files.readAllBytes(resolve(SMALL_FIXTURE));
        this.length = SMALL_LENGTH;
        this.sha = SMALL_SHA;
        this.key = "whole-object/" + artifact + ".bin";
    }

    private void startRealCluster() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(PKI);
        for (Map.Entry<NodeIdentity, String> entry : Map.of(A, "A", B, "B", C, "C").entrySet()) {
            materials.put(entry.getKey(), authority.create(entry.getValue(), entry.getKey()));
        }
        for (NodeIdentity node : List.of(A, B, C)) {
            TestCertificateAuthority.Material material = materials.get(node);
            ratisTls.put(node, new RatisTlsConfig(material.certificate(), material.key(), material.ca(),
                    node, Set.of(A, B, C)));
            replicaTls.put(node, new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(),
                    node, Set.of(A, B, C)));
            FileLocalArtifactStore fileStore = new FileLocalArtifactStore(objectRoot(node), temporaryRoot(node), node);
            files.put(node, fileStore);
            stores.put(node, new ObservedStore(fileStore, counters));
        }
        ratis = new FixedThreeNodeRatisCluster(membership, roots("identity"), roots("ratis"),
                ratisTls, ratisTls.get(A));
        ratis.startBlocking(List.of(A, B, C));
        awaitLeader();
        control = new ObservedControl(ratis.controlPlane(ratisTls.get(A)), counters);
        await(control.createBucket(bucket));
        for (NodeIdentity node : List.of(A, B, C)) {
            GrpcReplicaServer server = new GrpcReplicaServer(dataAddress(node), replicaTls.get(node),
                    stores.get(node), new ReplicaTransferMetrics(), Duration.ZERO, TRANSFER_LIMITS).start();
            require(server.port() == dataPort(node), "replica server bound unexpected port");
            servers.put(node, server);
        }
        proxies.put(B, new DirectionalTcpProxy("A-B", proxyAddress(B), dataAddress(B)));
        proxies.put(C, new DirectionalTcpProxy("A-C", proxyAddress(C), dataAddress(C)));
        clients.put(B, new GrpcReplicaClient(proxyAddress(B), replicaTls.get(A), B, TRANSFER_LIMITS));
        clients.put(C, new GrpcReplicaClient(proxyAddress(C), replicaTls.get(A), C, TRANSFER_LIMITS));
        counters.clear();
    }

    private void stopReplicaServer(NodeIdentity node) {
        GrpcReplicaServer server = servers.remove(node);
        if (server != null) server.close();
    }

    private ClusterWriteCoordinator coordinator() {
        return new ClusterWriteCoordinator(A, control, stores.get(A), transferPort(), LIMIT);
    }

    private ReplicaTransferPort transferPort() {
        return new ReplicaTransferPort() {
            @Override
            public CompletionStage<TransferResult> stage(TransferRequest request,
                                                          LocalArtifactPort.Source source) {
                counters.remoteAttempts.incrementAndGet();
                counters.activeTransfers.incrementAndGet();
                CompletionStage<TransferResult> result = clients.get(request.targetNode()).stage(request, source);
                result.whenComplete((value, failure) -> {
                    if (failure == null) {
                        counters.transferSuccesses.incrementAndGet();
                    } else {
                        counters.transferFailures.incrementAndGet();
                    }
                    counters.activeTransfers.decrementAndGet();
                });
                return result;
            }
        };
    }

    private PreparedArtifact preparedArtifact() {
        return new PreparedArtifact(operation, artifact, A, length, sha);
    }

    private void seedLocal() throws Exception {
        if (files.get(A).publishedExists(artifact)) return;
        try (LocalArtifactPort.IncomingSink sink = stores.get(A).beginIncoming(operation, artifact)) {
            for (int offset = 0; offset < fixture.length; offset += FRAME) {
                sink.accept(ByteBuffer.wrap(fixture, offset, Math.min(FRAME, fixture.length - offset)));
            }
            sink.publish();
        }
    }

    private void watchPrefixAndActivate(NodeIdentity node) {
        try {
            Path path = temporaryPayload(node, operation);
            long end = System.nanoTime() + LIMIT.toNanos();
            while (System.nanoTime() < end) {
                if (exactPrefixPresent(path)) {
                    counters.prefixObserved.incrementAndGet();
                    DirectionalTcpProxy proxy = proxies.get(node);
                    proxy.awaitAccepted(1);
                    DirectionalTcpProxy.Binding binding = new DirectionalTcpProxy.Binding(
                            operation, 1, proxy.onlyLiveConnectionId(),
                            DirectionalTcpProxy.Direction.A_TO_TARGET);
                    bindings.put(node, binding);
                    require(proxy.activate(binding), "first bound upstream activation did not transition");
                    counters.activated.incrementAndGet();
                    return;
                }
                TimeUnit.MILLISECONDS.sleep(1);
            }
            throw new TimeoutException("exact temporary prefix was not observed within five seconds");
        } catch (Exception failure) {
            throw new java.util.concurrent.CompletionException(failure);
        }
    }

    private boolean exactPrefixPresent(Path path) throws Exception {
        if (!Files.isRegularFile(path) || Files.size(path) < FRAME) return false;
        byte[] prefix = new byte[FRAME];
        try (var input = Files.newInputStream(path)) {
            int offset = 0;
            while (offset < prefix.length) {
                int count = input.read(prefix, offset, prefix.length - offset);
                if (count < 0) return false;
                offset += count;
            }
        }
        for (int index = 0; index < FRAME; index++) {
            if (prefix[index] != fixture[index]) return false;
        }
        return true;
    }

    private void finishPreparedAndCloseLostConnections() throws Exception {
        while (System.nanoTime() < prepareDeadlineNanos) {
            TimeUnit.MILLISECONDS.sleep(1);
        }
        for (Map.Entry<NodeIdentity, DirectionalTcpProxy.Binding> entry
                : new ArrayList<>(bindings.entrySet())) {
            DirectionalTcpProxy proxy = proxies.get(entry.getKey());
            proxy.closeConnection(entry.getValue().connectionId());
            proxy.awaitConnectionClosed(entry.getValue().connectionId());
        }
        if (prepared == null) {
            prepared = prepareFuture.get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private void awaitPublished(NodeIdentity node) throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (files.get(node).publishedExists(artifact)) return;
            TimeUnit.MILLISECONDS.sleep(2);
        }
        throw new TimeoutException("durable target artifact was not published within five seconds");
    }

    private void awaitTemporaryRemoved(NodeIdentity node) throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (!Files.exists(temporaryPayload(node, operation))
                    && files.get(node).temporaryFileCount() == 0) return;
            TimeUnit.MILLISECONDS.sleep(2);
        }
        throw new TimeoutException("unpublished temporary artifact remained beyond five seconds");
    }

    private Set<NodeIdentity> acknowledgementNodes() {
        if (prepared == null) return Set.of();
        return prepared.proposal().acknowledgements().stream()
                .map(ack -> ack.node()).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private void readBack() throws Exception {
        if (published != null) readback = await(control.objectReference(bucket, key));
    }

    private void assertExact(NodeIdentity node) throws Exception {
        Path path = files.get(node).publishedPath(artifact);
        require(Files.isRegularFile(path) && Files.size(path) == length
                        && sha256(Files.readAllBytes(path)).equals(sha)
                        && Arrays.equals(Files.readAllBytes(path), fixture),
                "published artifact differs on " + node);
    }

    private void closeTransport() {
        new ArrayList<>(clients.values()).forEach(GrpcReplicaClient::close);
        clients.clear();
        if (watcherExecutor != null) {
            watcherExecutor.shutdownNow();
            try {
                if (!watcherExecutor.awaitTermination(LIMIT.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new AssertionError("prefix-probe executor did not terminate within five seconds");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("prefix-probe teardown was interrupted", interrupted);
            }
        }
        for (DirectionalTcpProxy proxy : proxies.values()) proxy.close();
        Map<NodeIdentity, DirectionalTcpProxy.Snapshot> snapshots = new LinkedHashMap<>();
        proxies.forEach((node, proxy) -> snapshots.put(node, proxy.snapshot()));
        terminalProxySnapshots = Map.copyOf(snapshots);
    }

    @Override
    public void close() {
        try {
            closeTransport();
        } finally {
            new ArrayList<>(servers.values()).forEach(GrpcReplicaServer::close);
            servers.clear();
            if (ratis != null) ratis.close();
            ratis = null;
        }
    }

    private void awaitLeader() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderIdentity().isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(20);
        }
        throw new TimeoutException("Ratis leader was not ready within five seconds");
    }

    private static <T> T await(Mono<T> value) throws Exception {
        return value.toFuture().get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static Path temporaryPayload(NodeIdentity node, String operation) {
        return temporaryRoot(node).resolve("replica").resolve(operation).resolve("payload.part");
    }

    private static InetSocketAddress dataAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", dataPort(node));
    }

    private static InetSocketAddress proxyAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", node.equals(B) ? 29902 : 29903);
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

    private static Path resolve(Path path) {
        if (Files.exists(path) || path.startsWith("target")) return path;
        Path reactorRelative = Path.of("..").resolve(path).normalize();
        return Files.exists(reactorRelative) ? reactorRelative : path;
    }

    private static byte[] generatedFixture() {
        byte[] bytes = new byte[LARGE_LENGTH];
        for (int index = 0; index < 1_048_576; index++) bytes[index] = (byte) (index & 0xff);
        for (int index = 0; index < 17; index++) bytes[1_048_576 + index] = (byte) index;
        return bytes;
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static Throwable root(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        return current;
    }

    private static void deleteRecursively(Path path) throws Exception {
        if (!Files.exists(path)) return;
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(entry);
        }
    }

    private static void expectIllegal(Runnable action) {
        try {
            action.run();
            throw new AssertionError("conflicting proxy control did not fail closed");
        } catch (IllegalArgumentException expected) {
            // Exact closed binding rejected the conflicting control.
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static final class ObservedStore implements LocalArtifactPort {
        private final FileLocalArtifactStore delegate;
        private final Counters counters;
        private final AtomicInteger durableResults = new AtomicInteger();
        private final AtomicInteger deduplicatedResults = new AtomicInteger();
        private final AtomicInteger nonDeduplicatedResults = new AtomicInteger();

        private ObservedStore(FileLocalArtifactStore delegate, Counters counters) {
            this.delegate = delegate;
            this.counters = counters;
        }

        @Override public Source openPublished(String artifactId) throws IOException {
            return delegate.openPublished(artifactId);
        }
        @Override public boolean publishedExists(String artifactId) {
            return delegate.publishedExists(artifactId);
        }
        @Override public ArtifactProbe probePublished(String artifactId, long length, String sha) throws IOException {
            return delegate.probePublished(artifactId, length, sha);
        }
        @Override public RepairSink beginRepair(TransferRequest request, RepairToken token) throws IOException {
            return delegate.beginRepair(request, token);
        }
        @Override public IncomingSink beginIncoming(String operation, String artifact) throws IOException {
            return delegate.beginIncoming(operation, artifact);
        }
        @Override public CleanupDeleteResult deleteRetired(String artifact, long length, String sha,
                                                           CleanupDeletionToken token) throws IOException {
            return delegate.deleteRetired(artifact, length, sha, token);
        }
        @Override public Sink beginUnpublished(TransferRequest request) throws IOException {
            Sink sink = delegate.beginUnpublished(request);
            return new Sink() {
                @Override public void accept(long offset, ByteBuffer bytes) throws IOException {
                    sink.accept(offset, bytes);
                }
                @Override public TransferResult publish() throws IOException {
                    TransferResult result = sink.publish();
                    durableResults.incrementAndGet();
                    if (result.idempotentRetry()) {
                        deduplicatedResults.incrementAndGet();
                        counters.deduplicated.incrementAndGet();
                    } else {
                        nonDeduplicatedResults.incrementAndGet();
                    }
                    return result;
                }
                @Override public void abort() { sink.abort(); }
                @Override public void close() throws IOException { sink.close(); }
            };
        }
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
            counters.proposed.incrementAndGet();
            counters.submitted.incrementAndGet();
            return delegate.compareAndPublish(proposal)
                    .doOnSuccess(value -> counters.committed.incrementAndGet());
        }
        @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String key) {
            return delegate.objectReference(bucket, key);
        }
    }

    private static final class Counters {
        private final AtomicInteger preflights = new AtomicInteger();
        private final AtomicInteger prefixObserved = new AtomicInteger();
        private final AtomicInteger activated = new AtomicInteger();
        private final AtomicInteger released = new AtomicInteger();
        private final AtomicInteger remoteAttempts = new AtomicInteger();
        private final AtomicInteger transferSuccesses = new AtomicInteger();
        private final AtomicInteger transferFailures = new AtomicInteger();
        private final AtomicInteger activeTransfers = new AtomicInteger();
        private final AtomicInteger belowW2 = new AtomicInteger();
        private final AtomicInteger proposed = new AtomicInteger();
        private final AtomicInteger submitted = new AtomicInteger();
        private final AtomicInteger committed = new AtomicInteger();
        private final AtomicInteger retries = new AtomicInteger();
        private final AtomicInteger deduplicated = new AtomicInteger();

        private void clear() {
            preflights.set(0); prefixObserved.set(0); activated.set(0); released.set(0);
            remoteAttempts.set(0); transferSuccesses.set(0); transferFailures.set(0);
            activeTransfers.set(0); belowW2.set(0); proposed.set(0); submitted.set(0);
            committed.set(0); retries.set(0); deduplicated.set(0);
        }

        private boolean allZero() {
            return preflights.get() == 0 && prefixObserved.get() == 0 && activated.get() == 0
                    && released.get() == 0 && remoteAttempts.get() == 0
                    && transferSuccesses.get() == 0 && transferFailures.get() == 0
                    && activeTransfers.get() == 0 && belowW2.get() == 0 && proposed.get() == 0
                    && submitted.get() == 0 && committed.get() == 0 && retries.get() == 0
                    && deduplicated.get() == 0;
        }
    }
}
